//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind};

pub const CELL_ACCOUNT_PAGE_SIZE: Code = Code::new(
    "rtdb.identity/member-account-page-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const CELL_ACCOUNT_RECORD: Code = Code::new(
    "rtdb.identity/member-account-record",
    Kind::Fault(FaultKind::Internal),
);
