//! The error codes `rtdb-cli` raises, each bound to its `Kind` at declaration (Pass N §3.2).

use rtdb_value::error::{Code, ConflictKind, FaultKind, IncorrectKind, Kind, UnavailableKind};

pub(crate) const DRIVER: Code = Code::new("rtdb.cli/driver", Kind::Fault(FaultKind::Internal));
pub(crate) const IO: Code = Code::new("rtdb.cli/io", Kind::Unavailable(UnavailableKind::Unavailable));
pub(crate) const LOCAL_MEMBERSHIP: Code = Code::new("rtdb.cli/local-membership", Kind::Unavailable(UnavailableKind::Unavailable));
pub(crate) const OPERATOR: Code = Code::new("rtdb.cli/operator", Kind::Fault(FaultKind::Internal));
/// Another edit reached the cell's store admission first.
pub(crate) const STORE_ADMISSION_MOVED: Code = Code::new("rtdb.cli/store-admission-moved", Kind::Conflict(ConflictKind::Conflict));
pub(crate) const USAGE: Code = Code::new("rtdb.cli/usage", Kind::Incorrect(IncorrectKind::Invalid));
