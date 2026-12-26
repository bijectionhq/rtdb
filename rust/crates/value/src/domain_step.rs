//! Domain admission and the partition images of stored cells.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::declared::{DomainBucket, DomainDecl, DomainFault, DomainName, PartitionValue};
#[cfg(verus_keep_ghost)]
use super::declared::{bucket_of, distinct, value_string, well_formed};
#[cfg(verus_keep_ghost)]
use vstd::utf8::encode_utf8;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn permitted(columns: Option<Vec<String>>) -> bool {
    match columns { None => true, Some(names) => names@.len() <= 4 && distinct(names@) }
}

pub open spec fn bucketable(column: Seq<u8>, present: bool) -> bool {
    present && column.len() <= u32::MAX
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Ok <==> well_formed(encode_utf8(name@)),
        out matches Ok(named) ==> named.text() == name@,
        out matches Err(reason) ==> reason is Name,
))]
pub(super) fn admit_name(name: String) -> Result<DomainName, DomainFault> {
    DomainName::admitted(name)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == name.text(),
))]
pub(super) fn owned_name(name: DomainName) -> String {
    name.into_text()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == name.text(),
))]
pub(super) fn display_name(name: &DomainName) -> &str {
    name.as_str()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Ok <==> permitted(decl.partition),
        out matches Err(reason) ==> (reason is ManyColumns || reason is RepeatedColumn)
            && (reason is ManyColumns <==> (decl.partition matches Some(names) && names@.len() > 4)),
))]
pub(super) fn validate_columns(decl: &DomainDecl) -> Result<(), DomainFault> {
    decl.well_partitioned()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(PartitionValue::Utf8(text)),
))]
#[cfg_attr(not(feature = "arrow"), allow(dead_code))]
pub(super) fn text_cell(text: &str) -> Option<PartitionValue<'_>> {
    Some(PartitionValue::Utf8(text))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(PartitionValue::Binary(bytes)),
))]
#[cfg_attr(not(feature = "arrow"), allow(dead_code))]
pub(super) fn binary_cell(bytes: &[u8]) -> Option<PartitionValue<'_>> {
    Some(PartitionValue::Binary(bytes))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(PartitionValue::Int64(number)),
))]
#[cfg_attr(not(feature = "arrow"), allow(dead_code))]
pub(super) fn integer_cell(number: i64) -> Option<PartitionValue<'static>> {
    Some(PartitionValue::Int64(number))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> bucketable(encode_utf8(column@), cell is Some),
        out matches Some(bucket) ==> (cell matches Some(value)
            && bucket.at() == bucket_of(value_string(encode_utf8(column@), value))),
))]
#[cfg_attr(not(feature = "arrow"), allow(dead_code))]
pub(super) fn cell_bucket(column: &str, cell: Option<PartitionValue<'_>>) -> Option<DomainBucket> {
    match cell {
        Some(value) => DomainBucket::of_partition(column, value),
        None => None,
    }
}
