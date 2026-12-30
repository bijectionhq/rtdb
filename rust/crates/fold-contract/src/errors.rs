//! Refusals shared by fold readers and database lifecycle operations.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind, UnsupportedKind, public};

pub const CUT_RETIRED: Code = public::CUT_RETIRED.named(rtdb_value::error::CUT_RETIRED);
pub const FOLD_ENCODER: Code = Code::new("rtdb/fold-encoder", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FORK_PAST_ROOT: Code = Code::new("rtdb/fork-past-root", Kind::Incorrect(IncorrectKind::Invalid));
pub const FORK_POSITION: Code = Code::new("rtdb/fork-position", Kind::Incorrect(IncorrectKind::Invalid));
pub const INSTALL_REFUSED: Code = Code::new("rtdb.fold/install-refused", Kind::Fault(FaultKind::Internal));
