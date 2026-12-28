//! The Arrow extension types that a column of RTDB can have.
//!
//! `verification/verus/scalar_table` mounts this file.

#![allow(unexpected_cfgs)]

/// The closed set of Arrow extension types admitted by RTDB.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
