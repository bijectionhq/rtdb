use rtdb_value::error::{Code, FaultKind, Kind, public};

pub const CORRUPT_SECTION: Code = public::CORRUPT_OBJECT.named("rtdb.index/corrupt-section");

pub const DUPLICATE_INDEX_ENTRY: Code =
    Code::new("rtdb.index/duplicate-entry", Kind::Fault(FaultKind::Internal));
