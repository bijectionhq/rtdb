//! The error codes this crate raises, each bound to its kind where it is declared. A code that a contract names is
//! written as its fields, which Verus reads as a value.

#![allow(unexpected_cfgs)]

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind};

pub const ABSENT_SNAPSHOT: Code = Code::new("rtdb.history/absent-snapshot", Kind::Incorrect(IncorrectKind::Invalid));
pub const DUPLICATE_CLAIM: Code = Code::new("rtdb.history/duplicate-claim", Kind::Incorrect(IncorrectKind::Invalid));
/// A history window that no database or pool policy can keep.
pub const HISTORY_WINDOW: Code = Code::new(rtdb_value::error::HISTORY_WINDOW, Kind::Incorrect(IncorrectKind::Invalid));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const FORK_RANGE: Code = Code { detail: None, name: "rtdb/fork-range", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_ADMISSION: Code = Code { detail: None, name: "rtdb.history/invalid-admission", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_BIRTH: Code = Code { detail: None, name: "rtdb.history/invalid-birth", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_ENTRY: Code = Code { detail: None, name: "rtdb.history/invalid-entry", kind: Kind::Incorrect(IncorrectKind::Invalid) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_RESTORE: Code = Code { detail: None, name: "rtdb.history/invalid-restore", kind: Kind::Fault(FaultKind::Internal) };
pub const MISSING_SNAPSHOT: Code = Code::new("rtdb.history/missing-snapshot", Kind::Incorrect(IncorrectKind::Invalid));
pub const SPLIT_FILTER: Code = Code::new("rtdb/split-filter", Kind::Fault(FaultKind::Internal));
