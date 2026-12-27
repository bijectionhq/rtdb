//! A recognized JSON-LD text tag selects a native reader and preserves its time zone distinction.

use crate::PgType;
use crate::text_w46_step::{Input, Plain, Temporal, reads, tagged};
use vstd::prelude::*;

verus! {

proof fn tagged_text_has_a_native_reader(kind: Seq<char>, ty: PgType, input: Input)
    requires tagged(kind) == Some(ty), reads(input, ty),
    ensures input is Temporal || input == Input::Plain(Plain::Uuid),
{
    match input {
        Input::Number(_) | Input::Temporal(_) | Input::Plain(_) | Input::ArrayInput(_)
        | Input::Unsupported(_) | Input::Utf8 => {},
    }
}

proof fn tagged_timestamp_keeps_its_zone(kind: Seq<char>, ty: PgType, input: Input)
    requires tagged(kind) == Some(ty), reads(input, ty),
    ensures
        input == Input::Temporal(Temporal::TimestampTz) <==> (ty is TimestampTz),
        input == Input::Temporal(Temporal::Timestamp) <==> (ty is Timestamp),
{
    tagged_text_has_a_native_reader(kind, ty, input);
}

}
