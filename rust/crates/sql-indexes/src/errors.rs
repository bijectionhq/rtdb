//! Typed anomalies raised by the SQL side-index plugins.

pub(crate) mod ordered {
    use rtdb_value::error::{Code, IncorrectKind, InterruptedKind, Kind};

    pub const CANCELLED: Code = Code::new(
        "rtdb.ordered-index/cancelled",
        Kind::Interrupted(InterruptedKind::Cancelled),
    );
    pub const INVALID_CLAIM: Code = Code::new(
        "rtdb.ordered-index/invalid-claim",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const INVALID_COLUMNS: Code = Code::new(
        "rtdb.ordered-index/invalid-columns",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const INVALID_PARTITION: Code = Code::new(
        "rtdb.ordered-index/invalid-partition",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const INVALID_SPEC: Code = Code::new(
        "rtdb.ordered-index/invalid-spec",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const UNKNOWN_OPTION: Code = Code::new(
        "rtdb.ordered-index/unknown-option",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
}

pub(crate) mod search {
    use rtdb_value::error::{Code, IncorrectKind, InterruptedKind, Kind};

    pub const CANCELLED: Code = Code::new(
        "rtdb.search/cancelled",
        Kind::Interrupted(InterruptedKind::Cancelled),
    );
    pub const INVALID_CLAIM: Code = Code::new(
        "rtdb.search/invalid-claim",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const INVALID_COLUMNS: Code = Code::new(
        "rtdb.search/invalid-columns",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const INVALID_OPTION: Code = Code::new(
        "rtdb.search/invalid-option",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const INVALID_PARTITION: Code = Code::new(
        "rtdb.search/invalid-partition",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const UNKNOWN_OPTION: Code = Code::new(
        "rtdb.search/unknown-option",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
}

pub(crate) mod vector {
    use rtdb_value::error::{Code, IncorrectKind, InterruptedKind, Kind};

    pub const CANCELLED: Code = Code::new(
        "rtdb.vector/cancelled",
        Kind::Interrupted(InterruptedKind::Cancelled),
    );
    pub const DEFINITION: Code = Code::new(
        "rtdb.vector/definition",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const INVALID_CLAIM: Code = Code::new(
        "rtdb.vector/invalid-claim",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const INVALID_COLUMNS: Code = Code::new(
        "rtdb.vector/invalid-columns",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const RECALL: Code = Code::new(
        "rtdb.vector/recall",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const UNKNOWN_OPTION: Code = Code::new(
        "rtdb.vector/unknown-option",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
}

pub(crate) mod spatial {
    use rtdb_value::error::{Code, IncorrectKind, InterruptedKind, Kind};

    pub const CANCELLED: Code = Code::new(
        "rtdb.spatial/cancelled",
        Kind::Interrupted(InterruptedKind::Cancelled),
    );
    pub const INVALID_CLAIM: Code = Code::new(
        "rtdb.spatial/invalid-claim",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const INVALID_COLUMNS: Code = Code::new(
        "rtdb.spatial/invalid-columns",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const INVALID_ENCODING: Code = Code::new(
        "rtdb.spatial/invalid-encoding",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const INVALID_OPTION: Code = Code::new(
        "rtdb.spatial/invalid-option",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const UNKNOWN_ENCODING: Code = Code::new(
        "rtdb.spatial/unknown-encoding",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
    pub const UNKNOWN_OPTION: Code = Code::new(
        "rtdb.spatial/unknown-option",
        Kind::Incorrect(IncorrectKind::Invalid),
    );
}
