#[path = "errors_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod errors_step;
use errors_step as step;

use rtdb_value::error::{
    Anomaly, Code, FaultKind, IncorrectKind, Kind, UnsupportedKind, LimitKind,
};

const fn kind(class: step::Class) -> Kind {
    match class {
        step::Class::Invalid => Kind::Incorrect(IncorrectKind::Invalid),
        step::Class::Overflow => Kind::Incorrect(IncorrectKind::NumericValueOutOfRange),
        step::Class::Unsupported => Kind::Unsupported(UnsupportedKind::Unsupported),
        step::Class::Internal => Kind::Fault(FaultKind::Internal),
        step::Class::ProgramLimit => Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
    }
}

pub const INVALID_VALUE: Code = Code::new(
    "rtdb.pg-codec/invalid-value",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const VALUE_SIZE: Code = Code::new(
    "rtdb.pg-codec/value-size",
    kind(step::allocation_class(false)),
);
pub const INTEGER_OUT_OF_RANGE: Code = Code::new(
    "rtdb.pg-codec/integer-out-of-range",
    kind(step::numeric_class(false)),
);
pub const NUMERIC_OVERFLOW: Code = Code::new(
    "rtdb.pg-codec/numeric-overflow",
    kind(step::numeric_class(false)),
);
pub const TEMPORAL_OVERFLOW: Code = Code::new(
    "rtdb.pg-codec/temporal-overflow",
    kind(step::temporal_class(false)),
);
pub const DATE_OUT_OF_RANGE: Code = Code::new(
    "rtdb.pg-codec/date-out-of-range",
    kind(step::temporal_class(true)),
);
pub const JSON_ENCODE: Code = Code::new(
    "rtdb.pg-codec/json-encode",
    kind(step::json_class(false)),
);
pub const INCOMPATIBLE_VALUE: Code = Code::new(
    "rtdb.pg-codec/incompatible-value",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNSUPPORTED_JSONB_VERSION: Code = Code::new(
    "rtdb.pg-codec/unsupported-jsonb-version",
    kind(step::json_class(false)),
);
pub const UNSUPPORTED_BINARY_TYPE: Code = Code::new(
    "rtdb.pg-codec/unsupported-binary-type",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const UNSUPPORTED_VALUE_OPERATION: Code = Code::new(
    "rtdb.pg-codec/unsupported-value-operation",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const LIST_OFFSET_OVERFLOW: Code = Code::new(
    "rtdb.pg-codec/list-offset-overflow",
    kind(step::allocation_class(true)),
);

fn diagnostic<M: rtdb_value::error::Wording>((reason, message): (step::Reason, M)) -> Anomaly {
    let code = match reason {
        step::Reason::InvalidValue => INVALID_VALUE,
        step::Reason::ValueSize => VALUE_SIZE,
        step::Reason::NumericOverflow => NUMERIC_OVERFLOW,
        step::Reason::TemporalOverflow => TEMPORAL_OVERFLOW,
    };
    Anomaly::from_code(code, message)
}

pub(crate) fn invalid(error: impl std::fmt::Display) -> Anomaly {
    diagnostic(step::invalid(error.to_string()))
}

/// The refusal of a period or a duration text on the PostgreSQL wire.
pub(crate) fn iso_refused(refusal: rtdb_storage_encoding::temporal_text::iso_interval::IsoRefusal) -> Anomaly {
    use rtdb_storage_encoding::temporal_text::iso_interval::IsoRefusal;
    match refusal {
        IsoRefusal::Malformed(message) => invalid(message),
        IsoRefusal::MicrosecondOverflow => temporal_overflow(refusal.to_string()),
    }
}

pub(crate) fn size_error() -> Anomaly {
    diagnostic(step::size_error("PostgreSQL value exceeds the supported allocation size"))
}

pub(crate) fn numeric_overflow(message: impl rtdb_value::error::Wording) -> Anomaly {
    diagnostic(step::numeric_overflow(message))
}

pub(crate) fn temporal_overflow(message: impl rtdb_value::error::Wording) -> Anomaly {
    diagnostic(step::temporal_overflow(message))
}

pub const PROTOCOL_ERROR: Code = Code::new(
    "rtdb.pg-codec/protocol-error",
    Kind::Fault(FaultKind::Internal),
);
pub const UNSUPPORTED_JSON_LD_VALUE: Code = Code::new(
    "rtdb.pg-codec/unsupported-json-ld-value",
    kind(step::json_class(true)),
);
pub const UNSUPPORTED_TEXT_TYPE: Code = Code::new(
    "rtdb.pg-codec/unsupported-text-type",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overflow_diagnostics_share_a_kind_but_preserve_code_and_wording() {
        let numeric = numeric_overflow("numeric");
        let temporal = temporal_overflow("temporal");
        assert_eq!(numeric.kind, Kind::Incorrect(IncorrectKind::NumericValueOutOfRange));
        assert_eq!(numeric.kind, temporal.kind);
        assert_eq!(numeric.code, NUMERIC_OVERFLOW);
        assert_eq!(temporal.code, TEMPORAL_OVERFLOW);
        assert_eq!(numeric.message.as_deref(), Some("numeric"));
        assert_eq!(temporal.message.as_deref(), Some("temporal"));
        assert_eq!(invalid("invalid").code, INVALID_VALUE);
        assert_eq!(size_error().code, VALUE_SIZE);
    }
}
