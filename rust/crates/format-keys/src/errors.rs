use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind, UnsupportedKind};

pub const INVALID_ARTEFACT_PACK: Code = Code::new(
    "rtdb.format/invalid-artefact-pack",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_BUILD_ID: Code = Code::new(
    "rtdb.format/invalid-build-id",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_LOG_ENVELOPE: Code = Code::new(
    "rtdb.format/invalid-log-envelope",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_TRIE_KEY: Code = Code::new(
    "rtdb.format/invalid-trie-key",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RECORD_EXTENSION_UNSUPPORTED: Code = Code::new("rtdb.format/record-extension-unsupported", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const NEGATIVE_POSITION: Code = Code::new(
    "rtdb.format/negative-position",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ORDERED_INDEX_KEY: Code = Code::new(
    "rtdb.ordered-index/format",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_VECTOR_PARTITION: Code = Code::new(
    "rtdb.vector/invalid-partition",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_SPATIAL_PARTITION: Code = Code::new(
    "rtdb.spatial/invalid-partition",
    Kind::Incorrect(IncorrectKind::Invalid),
);
