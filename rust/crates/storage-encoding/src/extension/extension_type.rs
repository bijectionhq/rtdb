//! The Arrow extension types that a column of RTDB can have.
//!
//! `verification/verus/scalar_table` mounts this file.

#![allow(unexpected_cfgs)]

/// The closed set of Arrow extension types admitted by RTDB.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ExtensionType {
    Uuid,
    Keyword,
    Uri,
    Oid,
    RegClass,
    RegProc,
    Set,
    TimestampTzRange,
    Interval,
}
