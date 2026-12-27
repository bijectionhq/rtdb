//! Error codes declared and first produced by `rtdb-dues`.

use rtdb_value::error::{Code, Kind, UnsupportedKind};

/// The pool has no sink for the timer of a deadline or of a duty.
pub const ROW_DEADLINE_TIMER: Code = Code::new("rtdb.cell/row-deadline-timer", Kind::Unsupported(UnsupportedKind::Unsupported));
