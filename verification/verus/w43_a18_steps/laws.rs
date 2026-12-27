//! Which storage requests share a right and which index columns can serve both encodings.
use vstd::prelude::*;

use crate::{Act, ColumnKind, column_type_step, column_type_w43_step};

verus! {

proof fn multipart_writes_need_the_create_right()
    ensures
        Act::CreateMultipartUpload.required_right() == Act::CreateObject.required_right(),
        Act::UploadPart.required_right() == Act::CreateObject.required_right(),
        Act::CompleteMultipartUpload.required_right() == Act::CreateObject.required_right(),
        Act::ReplaceObject.required_right() == Act::CreateObject.required_right(),
{
}

proof fn run_ends_are_dictionary_keys(index: ColumnKind, runs: Option<ColumnKind>, dictionary: Option<ColumnKind>)
    requires
        column_type_w43_step::runs_of(index, runs),
        column_type_w43_step::dictionary_of(index, dictionary),
        runs is Some,
    ensures
        column_type_step::is_integer(index),
        dictionary is Some,
        runs != dictionary,
{
    match runs {
        Some(ColumnKind::RunEnds(width)) => {
            assert(column_type_step::kind_of_end(width) == index);
            match width {
                crate::EndWidth::Int16 => {},
                crate::EndWidth::Int32 => {},
                crate::EndWidth::Int64 => {},
            }
        },
        _ => {},
    }
}

proof fn unsigned_keys_cannot_end_runs(index: ColumnKind, runs: Option<ColumnKind>, dictionary: Option<ColumnKind>)
    requires
        index is UInt8 || index is UInt16 || index is UInt32 || index is UInt64,
        column_type_w43_step::runs_of(index, runs),
        column_type_w43_step::dictionary_of(index, dictionary),
    ensures
        dictionary is Some,
        runs is None,
{
}

}
