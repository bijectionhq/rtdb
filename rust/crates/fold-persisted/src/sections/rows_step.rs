//! Presence of a transaction record and ordering of the objects it references.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) struct MissingRecord;

/// A present but empty message still names a record.
/// Keep its object references in the order in which the batch named them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Err <==> record is None,
    out matches Ok(pair) ==> record == Some(pair.0) && pair.1 == objects,
))]
pub(crate) fn batch_fields<R, T>(record: Option<R>, objects: Vec<T>) -> Result<(R, Vec<T>), MissingRecord> {
    match record {
        Some(payload) => Ok((payload, objects)),
        None => Err(MissingRecord),
    }
}
