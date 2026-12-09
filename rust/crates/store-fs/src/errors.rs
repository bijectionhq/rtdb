//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, IncorrectKind, Kind};

pub const APPLE_SYNC: Code = Code::new("rtdb.storage/apple-sync", Kind::Incorrect(IncorrectKind::Invalid));
