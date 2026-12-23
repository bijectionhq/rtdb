use rtdb_value::error::{
    Anomaly, Code, FaultKind, IncorrectKind, Kind, UnsupportedKind, LimitKind,
};

pub const INVALID_VALUE: Code = Code::new(
    "rtdb.pg-codec/invalid-value",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const VALUE_SIZE: Code = Code::new(
    "rtdb.pg-codec/value-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INTEGER_OUT_OF_RANGE: Code = Code::new(
    "rtdb.pg-codec/integer-out-of-range",
    Kind::Incorrect(IncorrectKind::NumericValueOutOfRange),
);
pub const NUMERIC_OVERFLOW: Code = Code::new(
    "rtdb.pg-codec/numeric-overflow",
    Kind::Incorrect(IncorrectKind::NumericValueOutOfRange),
);
pub const TEMPORAL_OVERFLOW: Code = Code::new(
    "rtdb.pg-codec/temporal-overflow",
    Kind::Incorrect(IncorrectKind::NumericValueOutOfRange),
);
pub const DATE_OUT_OF_RANGE: Code = Code::new(
    "rtdb.pg-codec/date-out-of-range",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const JSON_ENCODE: Code = Code::new(
    "rtdb.pg-codec/json-encode",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INCOMPATIBLE_VALUE: Code = Code::new(
    "rtdb.pg-codec/incompatible-value",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNSUPPORTED_JSONB_VERSION: Code = Code::new(
    "rtdb.pg-codec/unsupported-jsonb-version",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNSUPPORTED_BINARY_TYPE: Code = Code::new(
    "rtdb.pg-codec/unsupported-binary-type",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const UNSUPPORTED_VALUE_OPERATION: Code = Code::new(
    "rtdb.pg-codec/unsupported-value-operation",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const UNSUPPORTED_NUMERIC_WIDTH: Code = Code::new(
    "rtdb.pg-codec/unsupported-numeric-width",
    Kind::Fault(FaultKind::Internal),
);
pub const LIST_OFFSET_OVERFLOW: Code = Code::new(
    "rtdb.pg-codec/list-offset-overflow",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);

pub(crate) fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(INVALID_VALUE, error.to_string())
}

pub(crate) fn size_error() -> Anomaly {
    Anomaly::from_code(
        VALUE_SIZE,
        "PostgreSQL value exceeds the supported allocation size",
    )
}

pub(crate) fn numeric_overflow(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(NUMERIC_OVERFLOW, message)
}

pub(crate) fn temporal_overflow(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(TEMPORAL_OVERFLOW, message)
}

pub const INVALID_COLUMN_VALUE: Code = Code::new(
    "rtdb.pg-codec/invalid-column-value",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PROTOCOL_ERROR: Code = Code::new(
    "rtdb.pg-codec/protocol-error",
    Kind::Fault(FaultKind::Internal),
);
pub const UNSUPPORTED_JSON_LD_VALUE: Code = Code::new(
    "rtdb.pg-codec/unsupported-json-ld-value",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const UNSUPPORTED_TEXT_TYPE: Code = Code::new(
    "rtdb.pg-codec/unsupported-text-type",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
