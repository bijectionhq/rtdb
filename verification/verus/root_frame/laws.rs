//! What the check against a second encoding gives a stored root.
//!
//! A root's fixed parts have one reading (`root_layout`, `object_frame`, and the derived codec of `stored`). Its CBOR and protobuf parts come from libraries
//! that read one value from several spellings. A reader therefore encodes what it decoded and compares, and a writer
//! reads back what it wrote and compares. The two checks give one object for a value and one value for an object, for
//! any pair of functions, so no law here speaks of the libraries.

use vstd::prelude::*;

verus! {

/// Every object a reader accepts is the encoding of what it read.
pub open spec fn reads<V>(encode: spec_fn(V) -> Seq<u8>, decode: spec_fn(Seq<u8>) -> Option<V>, bytes: Seq<u8>, value: V) -> bool {
    decode(bytes) == Some(value) && encode(value) == bytes
}

/// Two objects that a reader accepts as one value are one object.
pub proof fn one_object_for_a_value<V>(
    encode: spec_fn(V) -> Seq<u8>, decode: spec_fn(Seq<u8>) -> Option<V>, left: Seq<u8>, right: Seq<u8>, value: V,
)
    requires reads(encode, decode, left, value), reads(encode, decode, right, value),
    ensures left == right,
{}

/// A writer stores `value` only once its bytes read back as `value`. Every later reader of those bytes gets it.
pub proof fn one_value_for_an_object<V>(
    encode: spec_fn(V) -> Seq<u8>, decode: spec_fn(Seq<u8>) -> Option<V>, value: V, read: V,
)
    requires decode(encode(value)) == Some(value), reads(encode, decode, encode(value), read),
    ensures read == value,
{}

}
