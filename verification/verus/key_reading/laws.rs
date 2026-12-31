// What a key tells apart, how keys sort, and which keys a reader refuses.

use crate::{
    field::{Key, code, key_before, keys_split, split_extends},
    fields::{field_is_its_code, field_of, field_read_back},
    float_bits::{canonical_of, classes, from_written_key, key, key_of},
    lex::before,
    value::{FieldValue, key_with},
};
use vstd::{prelude::*, utf8::{encode_utf8, encode_utf8_decode_utf8}};

verus! {

/// The same value: one kind, and one number, text or byte string. Of a float it says nothing, since its word decides.
pub open spec fn same_value(a: FieldValue<'_>, b: FieldValue<'_>) -> bool {
    match (a, b) {
        (FieldValue::Null, FieldValue::Null) => true,
        (FieldValue::Bool(x), FieldValue::Bool(y)) => x == y,
        (FieldValue::Int64(x), FieldValue::Int64(y)) => x == y,
        (FieldValue::Float64(_), FieldValue::Float64(_)) => true,
        (FieldValue::Utf8(x), FieldValue::Utf8(y)) => x@ == y@,
        (FieldValue::Binary(x), FieldValue::Binary(y)) => x@ == y@,
        (FieldValue::Timestamp(x), FieldValue::Timestamp(y)) => x == y,
        (FieldValue::Id(x), FieldValue::Id(y)) => x@ == y@,
        _ => false,
    }
}

// LAW: two values with one key are one value. Two floats have one key exactly when they have one word.
pub proof fn one_key_is_one_value(a: FieldValue<'_>, word: u64, b: FieldValue<'_>, other: u64)
    requires key_with(a, word) is Some, key_with(a, word) == key_with(b, other),
    ensures same_value(a, b), a is Float64 ==> word == other,
{
    if let (FieldValue::Utf8(x), FieldValue::Utf8(y)) = (a, b) {
        encode_utf8_decode_utf8(x@);
        encode_utf8_decode_utf8(y@);
    }
}

// LAW: two different values never have the same bytes, and the bytes sort as the values do, whatever follows each.
pub proof fn different_values_sort_as_values(a: Key, x: Seq<u8>, b: Key, y: Seq<u8>)
    requires a != b,
    ensures
        code(a) + x != code(b) + y,
        before(code(a) + x, code(b) + y) == key_before(a, b),
        before(code(b) + y, code(a) + x) == !key_before(a, b),
{
    let none = Seq::<u8>::empty();
    let at = keys_split(a, b);
    split_extends(none, code(a), x, code(b), y, at, key_before(a, b));
    assert(none + code(a) + x =~= code(a) + x);
    assert(none + code(b) + y =~= code(b) + y);
    field_read_back(a, x);
    field_read_back(b, y);
}

// LAW: a reader gives back what was written, and every key that it reads is the key of what it gives back.
pub proof fn what_is_read_was_written(data: Seq<u8>, key: Key, rest: Seq<u8>)
    ensures field_of(data) == Some((key, rest)) <==> data == code(key) + rest,
{
    field_read_back(key, rest);
    field_is_its_code(data);
}

// LAW: a key that is cut anywhere is refused.
pub proof fn a_cut_key_is_refused(key: Key, end: int)
    requires 0 <= end < code(key).len(),
    ensures field_of(code(key).take(end)) is None,
{
    let (whole, none) = (code(key), Seq::<u8>::empty());
    let cut = whole.take(end);
    field_is_its_code(cut);
    if let Some((other, rest)) = field_of(cut) {
        assert(cut == code(other) + rest);
        let more = rest + whole.skip(end);
        assert(whole =~= cut + whole.skip(end));
        assert(whole =~= code(other) + more);
        field_read_back(other, more);
        assert(whole + none =~= whole);
        field_read_back(key, none);
        assert(more.len() == 0);
        assert(false);
    }
}

// LAW: a word names one stored form of a float. So a reader that gives a stored form with the word gives back the float
// that was written, and the quiet NaN for every NaN.
pub proof fn a_word_names_one_float(written: u64, read: u64)
    requires key_of(read) == key_of(written), canonical_of(read) == read,
    ensures read == canonical_of(written),
{
    classes(read, written);
}

/// The checked decoder accepts every word the encoder writes, including the shared NaN key.
pub fn read_written_float(bits: u64) -> (out: Option<u64>)
    ensures out == Some(canonical_of(bits)),
{
    let word = key(bits);
    let decoded = from_written_key(word);
    proof {
        assert(key_of(bits) == word);
        assert(decoded is Some);
        if let Some(read) = decoded {
            a_word_names_one_float(bits, read);
        }
    }
    decoded
}

}
