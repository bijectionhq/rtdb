//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind, UnsupportedKind};

pub const UNIMPLEMENTED: Code = Code::new(
    "rtdb.native-api/unimplemented",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const BRANCHES_RETIRED: Code = Code::new(
    "rtdb/branches-retired",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
/// A page would not follow the pages before it. Asking for it again may answer or refuse alike, so the query starts again.
pub const PAGE_ORDER_CHANGED: Code = Code::new(
    "rtdb/page-order-changed",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A decided receipt holds a value that its reply cannot carry.
pub const RECEIPT_FRAME: Code = Code::new(
    "rtdb.native-api/receipt-frame",
    Kind::Fault(FaultKind::Internal),
);
pub const RTDB_INVALID_REQUEST: Code = Code::new(
    "rtdb/invalid-request",
    Kind::Incorrect(IncorrectKind::Invalid),
);
