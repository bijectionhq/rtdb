//! The error codes `rtdb-cell-records::head_look` raises, each bound to its `Kind` at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind};

pub const DATABASE_ID: Code = Code::new("rtdb.multi/database_id", Kind::Incorrect(IncorrectKind::Invalid));
