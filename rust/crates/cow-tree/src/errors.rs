//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, FaultKind, Kind};

pub const COW_TREE_ERROR: Code = Code::new("rtdb.format/cow-tree", Kind::Fault(FaultKind::Internal));
