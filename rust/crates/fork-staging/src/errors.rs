//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{Code, Kind, UnavailableKind};

pub const FORK_STAGING_PENDING: Code =
    Code::new("rtdb.multi/fork-staging-pending", Kind::Unavailable(UnavailableKind::Unavailable));
