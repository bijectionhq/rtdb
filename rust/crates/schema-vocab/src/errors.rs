use rtdb_value::error::{Code, IncorrectKind, Kind};

/// A text that no side index may be named.
pub const INVALID_NAME: Code = Code::new("rtdb.index/invalid-name", Kind::Incorrect(IncorrectKind::Invalid));

/// Events or series that a caller gives and that no page holds. A reader of a stored page says it with the stored damage code.
pub const INVALID_EVENT_DATA: Code = Code::new(
    "rtdb.format/invalid-event-data",
    Kind::Incorrect(IncorrectKind::Invalid),
);
